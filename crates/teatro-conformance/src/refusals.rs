//! Scenarios for the requests queued behind a turn whose save, clear or
//! flush the store refuses, or for a grain it cannot load.

use alloc::boxed::Box;
use core::future::Future;
use core::future::poll_fn;
use core::num::NonZeroU32;
use core::pin::pin;
use core::task::Poll;
use core::time::Duration;

use futures_util::future::Either;
use futures_util::future::join;
use futures_util::future::select;
use teatro::CallError;
use teatro::GrainId;
use teatro::Refusal;
use teatro::system::Loss;
use teatro::system::Undeliverable;
use teatro_silo::Binding;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Client;
use teatro_silo::ClusterConfig;
use teatro_silo::DrainConfig;
use teatro_silo::Drained;
use teatro_silo::HostConfig;
use teatro_silo::Running;
use teatro_silo::Silo as _;
use teatro_silo::SiloConfig;
use teatro_silo::SpawnLocal;

use super::ALSO_UNREADABLE;
use super::Activations;
use super::Add;
use super::Bump;
use super::Busy;
use super::CONFLICTING;
use super::CounterApi;
use super::Ear;
use super::Erase;
use super::FENCE_MARGIN;
use super::FENCED;
use super::Gates;
use super::HELD;
use super::Harness;
use super::Kit;
use super::KitDecision;
use super::KitPeer;
use super::Lapse;
use super::NEAR;
use super::NEVER_RECEIVED;
use super::Note;
use super::Pair;
use super::Poke;
use super::QUIET;
use super::REFUSED;
use super::RELAPSING;
use super::RESPONSE_TIMEOUT;
use super::RIGHT;
use super::Role;
use super::SETTLE;
use super::SaveGate;
use super::Slow;
use super::Tallied;
use super::TallyApi;
use super::Tuning;
use super::UNCLEARABLE;
use super::UNREADABLE;
use super::UNSAVABLE;
use super::advertised;
use super::ask;
use super::count;
use super::directory;
use super::drainable;
use super::eventually;
use super::fenced_config;
use super::once;
use super::posted_at_once;
use super::reply;
use super::steered_cluster;
use super::tuned_cluster;
use super::wired_cluster;

type Receiver<B, T> = <<B as Binding>::Channels as Channels>::Receiver<T>;

type Sender<B, T> = <<B as Binding>::Channels as Channels>::Sender<T>;

type Asked<B> = Option<teatro_silo::Awaiting<Kit<B>, u32>>;

/// The suite's two hosts, whose store saves every second turn a counter
/// defers. The store holds everything asked of it until the sender returned
/// is dropped, as it is saving the counter [`HELD`].
async fn held_store<H: Harness>(binding: &H::Binding) -> (Pair<H::Binding>, SaveHold<H::Binding>) {
    let tuning = Tuning {
        defer_turns: Capacity::from_const(2),
        ..Tuning::LOOSE
    };
    let (entered, entering) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (release, released) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let gate = SaveGate {
        entered,
        release: released,
    };
    let pair = tuned_cluster::<H>(
        binding.clone(),
        (Role::Host, Role::Host),
        None,
        ClusterConfig::default(),
        tuning,
        Some(gate),
        None,
    );
    advertised(binding, Client::new(pair.0)).await;
    (pair, SaveHold { entering, release })
}

/// The gate of a [`held_store`].
struct SaveHold<B: Binding> {
    entering: Receiver<B, u32>,
    release: Sender<B, ()>,
}

impl<B: Binding + SpawnLocal> SaveHold<B> {
    /// Have the store hold all it is asked from now on, until the sender
    /// returned is dropped.
    async fn close(mut self, left: Client<Kit<B>>) -> Sender<B, ()> {
        let held = GrainId::<CounterApi>::new(HELD);
        assert!(left.post_local(&held, Add(1)).await.is_ok());
        assert_eq!(
            B::Channels::recv(&mut self.entering).await,
            Some(HELD),
            "the store never held a save"
        );
        self.release
    }
}

/// Queue a call and a one-way message behind the turn that `last` sends
/// counter `key`, prepared by `before`, whose save, clear or flush the
/// store refuses: the turn is answered `answered` and never repeated, and
/// both run once, on the counter's next activation, which starts from the
/// count `kept`.
async fn queued_behind_a_refusal<H: Harness>(
    binding: H::Binding,
    key: u32,
    before: impl AsyncFnOnce(Client<Kit<H::Binding>>),
    last: impl AsyncFnOnce(Client<Kit<H::Binding>>, GrainId<CounterApi>) -> Asked<H::Binding>,
    (answered, kept): (Result<u32, CallError>, u32),
) {
    let ((left, right, _running), hold) = held_store::<H>(&binding).await;
    let (left, right) = (Client::new(left), Client::new(right));
    before(right).await;
    let release = hold.close(left).await;
    let grain = GrainId::<CounterApi>::new(key);
    let refused = last(right, grain.clone()).await;
    let asked = right.request_local(&grain, Add(10)).await.ok();
    assert!(right.post_local(&grain, Add(100)).await.is_ok());
    drop(release);
    assert_eq!(reply(refused).await, answered);
    assert_eq!(
        reply(asked).await,
        Ok(kept + 10),
        "the call behind the refused turn did not run"
    );
    let total = kept + 110;
    let ran = eventually(
        &binding,
        || async move { count(right, key).await == Ok(total) },
    )
    .await;
    assert!(ran, "the one-way message behind the refused turn never ran");
    binding.sleep(SETTLE).await;
    assert_eq!(count(right, key).await, Ok(total));
    assert_eq!(
        ask::<_, CounterApi, _>(right, key, Activations).await,
        Ok(2)
    );
}

/// What waits behind a turn whose save the store refuses runs once on the
/// grain's next activation, and the refused turn is not repeated.
pub async fn requests_behind_a_refused_save_run_once<H: Harness>(binding: H::Binding) {
    let before = async |right| assert_eq!(count(right, CONFLICTING).await, Ok(0));
    let last = async |right: Client<Kit<H::Binding>>, grain| {
        right.request_local(&grain, Add(1)).await.ok()
    };
    let answered = Err(CallError::NoReply);
    queued_behind_a_refusal::<H>(binding, CONFLICTING, before, last, (answered, 0)).await;
}

/// The same behind a turn whose clear the store refuses.
pub async fn requests_behind_a_refused_clear_run_once<H: Harness>(binding: H::Binding) {
    let before = async |right| {
        assert_eq!(
            ask::<_, CounterApi, _>(right, UNCLEARABLE, Add(1)).await,
            Ok(1)
        );
    };
    let last =
        async |right: Client<Kit<H::Binding>>, grain| right.request_local(&grain, Erase).await.ok();
    let answered = Err(CallError::NoReply);
    queued_behind_a_refusal::<H>(binding, UNCLEARABLE, before, last, (answered, 1)).await;
}

/// The same behind the deferred turn that has the store save those before
/// it, which refuses: their callers were answered.
pub async fn requests_behind_a_refused_flush_run_once<H: Harness>(binding: H::Binding) {
    let before = async |right| {
        assert_eq!(
            ask::<_, CounterApi, _>(right, CONFLICTING, Note { n: 1 }).await,
            Ok(1)
        );
    };
    let last = async |right: Client<Kit<H::Binding>>, grain| {
        right.request_local(&grain, Note { n: 1 }).await.ok()
    };
    queued_behind_a_refusal::<H>(binding, CONFLICTING, before, last, (Ok(2), 0)).await;
}

/// The one-way messages queued for counter `key`, which can never start,
/// are each reported refused to the silo's undelivered hooks, and the
/// caller queued with them is refused.
async fn queued_for_a_grain_that_cannot_start<H: Harness>(binding: H::Binding, key: u32) {
    let ((left, right, _running), hold) = held_store::<H>(&binding).await;
    let (left, right) = (Client::new(left), Client::new(right));
    let release = hold.close(left).await;
    let grain = GrainId::<CounterApi>::new(key);
    for _ in 0..2 {
        assert!(right.post_local(&grain, Add(1)).await.is_ok());
    }
    let asked = right.request_local(&grain, Add(1)).await.ok();
    drop(release);
    assert_eq!(reply(asked).await, Err(CallError::Refused(Refusal::Other)));
    let reported = eventually(
        &binding,
        || async move { count(right, REFUSED).await == Ok(2) },
    )
    .await;
    assert!(reported, "the queued messages were never reported refused");
}

/// Messages queued for a grain that cannot be loaded are given up at once.
pub async fn messages_for_a_grain_that_cannot_be_loaded_are_reported<H: Harness>(
    binding: H::Binding,
) {
    queued_for_a_grain_that_cannot_start::<H>(binding, UNREADABLE).await;
}

/// Messages queued for a grain whose first turn, that of
/// [`Activated`](teatro::Activated), cannot be saved are given up at once,
/// rather than going from one activation to the next for ever.
pub async fn messages_for_a_grain_that_cannot_be_activated_are_reported<H: Harness>(
    binding: H::Binding,
) {
    queued_for_a_grain_that_cannot_start::<H>(binding, UNSAVABLE).await;
}

/// A call and a one-way message queued on [`RIGHT`] for counter [`QUIET`],
/// behind a turn whose save conflicts, as [`LEFT`](super::LEFT) took the
/// counter over and saved it meanwhile.
struct TakenOver<B: Binding> {
    pair: Pair<B>,
    /// The call waiting behind the turn.
    asked: Asked<B>,
    /// Where the links of [`RIGHT`] ask whether to take each frame.
    frames: Receiver<B, KitDecision<B>>,
}

/// Have a counter [`TakenOver`], on silos that offer a message again `retry`
/// after a silo did not take it.
async fn taken_over<H: Harness>(binding: &H::Binding, retry: Duration) -> TakenOver<H::Binding> {
    let (hold, mut frames) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let gates: Gates<H::Binding> = (None, (None, Some(hold)), None, None, None);
    let pair = steered_cluster::<H>(
        binding.clone(),
        (Role::Host, Role::Host),
        None,
        ClusterConfig {
            fenced_retry: retry,
            ..fenced_config(FENCE_MARGIN)
        },
        Tuning::LOOSE,
        gates,
    );
    let (left, right) = (Client::new(pair.0), Client::new(pair.1));
    advertised(binding, left).await;
    let other = 20;
    assert_eq!(count(left, other).await, Ok(0));
    assert_eq!(count(right, NEAR).await, Ok(0));
    assert_eq!(ask::<_, CounterApi, _>(right, QUIET, Add(4)).await, Ok(4));
    let quiet = GrainId::<CounterApi>::new(QUIET);
    let poking = right.request_local(&quiet, Poke { other }).await.ok();
    let sending = <H::Binding as Binding>::Channels::recv(&mut frames).await;
    let asked = right.request_local(&quiet, Add(10)).await.ok();
    assert!(right.post_local(&quiet, Add(100)).await.is_ok());
    assert_eq!(directory(left, Lapse(RIGHT)).await, Ok(()));
    let fenced = eventually(binding, || async move {
        ask::<_, CounterApi, _>(right, NEAR, Activations).await == Ok(2)
    })
    .await;
    assert!(
        fenced,
        "the silo whose lease lapsed never fenced its grains"
    );
    assert_eq!(ask::<_, CounterApi, _>(left, QUIET, Add(1)).await, Ok(5));
    let _link_gone =
        sending.map(|decide| <H::Binding as Binding>::Channels::try_send(&decide, true));
    assert_eq!(reply(poking).await, Err(CallError::NoReply));
    TakenOver {
        pair,
        asked,
        frames,
    }
}

/// Have the links that ask on `frames` take every frame; never ends.
async fn taking<B: Binding>(frames: &mut Receiver<B, KitDecision<B>>) {
    while let Some(decide) = B::Channels::recv(frames).await {
        let _link_gone = B::Channels::try_send(&decide, true);
    }
}

/// Run `scenario` while the links that ask on `frames` take every frame.
async fn while_taking<B: Binding, T>(
    frames: &mut Receiver<B, KitDecision<B>>,
    scenario: impl Future<Output = T>,
) -> T {
    let Either::Left((done, _)) = select(pin!(scenario), pin!(taking::<B>(frames))).await else {
        unreachable!("the links outlive the scenario");
    };
    done
}

/// What `future` resolves to, which fails the scenario when it takes longer
/// than several response timeouts, rather than hanging it.
pub(super) async fn in_time<B: Binding, T>(
    binding: &B,
    what: &str,
    future: impl Future<Output = T>,
) -> T {
    let limit = binding.sleep(RESPONSE_TIMEOUT * 4);
    match select(pin!(future), pin!(limit)).await {
        Either::Left((done, _)) => done,
        Either::Right(((), _)) => unreachable!("{what} took too long"),
    }
}

/// The first frame a [`TakenOver`] counter's queue leaves in: the link asks
/// about the next one only once it is decided.
async fn leaving<B: Binding>(
    binding: &B,
    frames: &mut Receiver<B, KitDecision<B>>,
) -> Option<KitDecision<B>> {
    in_time(binding, "handing the queue on", B::Channels::recv(frames)).await
}

/// What waits behind a turn whose late save conflicts, as another silo
/// holds the grain by now, reaches the grain there, once.
pub async fn requests_behind_a_save_lost_to_a_takeover_reach_the_new_holder<H: Harness>(
    binding: H::Binding,
) {
    let TakenOver {
        pair: (left, _right, _running),
        asked,
        mut frames,
    } = taken_over::<H>(&binding, FENCE_MARGIN).await;
    let left = Client::new(left);
    while_taking::<H::Binding, _>(&mut frames, async {
        let answered = reply(asked).await;
        assert!(
            matches!(answered, Ok(15 | 115)),
            "the call behind the conflicting save did not run: {answered:?}"
        );
        let ran = eventually(
            &binding,
            || async move { count(left, QUIET).await == Ok(115) },
        )
        .await;
        assert!(ran, "the one-way message never reached the new holder");
        binding.sleep(SETTLE).await;
        assert_eq!(count(left, QUIET).await, Ok(115));
    })
    .await;
}

/// A message handed on whose link never tells whether it took it may have
/// arrived: it is reported lost, not as one that never ran.
pub async fn messages_handed_on_and_never_confirmed_are_reported_lost<H: Harness>(
    binding: H::Binding,
) {
    let TakenOver {
        pair: (_left, right, _running),
        asked,
        mut frames,
    } = taken_over::<H>(&binding, FENCE_MARGIN).await;
    let right = Client::new(right);
    let undecided = leaving(&binding, &mut frames).await;
    while_taking::<H::Binding, _>(&mut frames, async {
        assert_eq!(reply(asked).await, Err(CallError::NoReply));
        let reported = eventually(&binding, || async move {
            count(right, NEVER_RECEIVED).await == Ok(1)
        })
        .await;
        assert!(reported, "the unconfirmed message was not reported lost");
    })
    .await;
    drop(undecided);
}

/// How long the queue of a [`TakenOver`] counter waits between two attempts
/// to hand it on in the scenarios about drains: long enough for a drain that
/// does not wait for it to return.
const BETWEEN: Duration = RESPONSE_TIMEOUT.checked_div(3).expect("three is not zero");

/// A drain that begins once the activation behind a refused save ended,
/// after `given_up` others whose futures were dropped, while the link of the
/// grain's new holder refused what that activation left behind and it waits
/// to be handed on again: it returns only once all of it was.
async fn drained_between_attempts<H: Harness>(binding: H::Binding, given_up: usize) {
    let TakenOver {
        pair: (left, _right, running),
        asked,
        mut frames,
    } = taken_over::<H>(&binding, BETWEEN).await;
    let left = Client::new(left);
    for _ in 0..2 {
        let refused = leaving(&binding, &mut frames).await;
        let _link_gone =
            refused.map(|decide| <H::Binding as Binding>::Channels::try_send(&decide, false));
    }
    for _ in 0..given_up {
        let begun = once(&mut pin!(running.drain(DrainConfig::default()))).await;
        assert!(begun.is_pending(), "a drain left what was still handed on");
        yielded().await;
    }
    let draining = pin!(running.drain(DrainConfig::default()));
    let again = Box::pin(leaving(&binding, &mut frames));
    let (draining, decide) = match select(draining, again).await {
        Either::Left((drained, _)) => {
            unreachable!("the drain left what was still handed on: {drained:?}")
        }
        Either::Right((decide, draining)) => (draining, decide),
    };
    let _link_gone =
        decide.map(|decide| <H::Binding as Binding>::Channels::try_send(&decide, true));
    let answered = async { join(draining, reply(asked)).await };
    let taking = while_taking::<H::Binding, _>(&mut frames, answered);
    let (drained, answered) = in_time(&binding, "the drain", taking).await;
    assert_eq!(drained, Drained::default());
    assert!(answered.is_ok(), "the call had no reply: {answered:?}");
    let ran = eventually(
        &binding,
        || async move { count(left, QUIET).await == Ok(115) },
    )
    .await;
    assert!(ran, "the one-way message was lost to the drain");
}

/// A drain that starts only once the activation behind a refused save
/// ended still waits until what it queued was handed on.
pub async fn drains_wait_for_what_a_refused_save_left_behind<H: Harness>(binding: H::Binding) {
    drained_between_attempts::<H>(binding, 0).await;
}

/// However many drains were given up while what a refused save left behind
/// is handed on, the next one still waits for it.
pub async fn repeated_drains_wait_for_what_a_refused_save_left_behind<H: Harness>(
    binding: H::Binding,
) {
    drained_between_attempts::<H>(binding, GIVEN_UP).await;
}

/// A standalone silo that drains has no next activation for what waits
/// behind a refused save: its callers are refused, and the drain returns,
/// cut short, as a one-way message was given up.
pub async fn drains_of_a_lone_silo_give_up_what_a_refused_save_left<H: Harness>(
    binding: H::Binding,
) {
    let (silo, running): (_, Running<Kit<H::Binding>>) = drainable(binding);
    let client = Client::new(silo);
    assert_eq!(count(client, CONFLICTING).await, Ok(0));
    let grain = GrainId::<CounterApi>::new(CONFLICTING);
    let busy = Busy {
        duration: Duration::from_millis(100),
    };
    let refused = client.request_local(&grain, busy).await.ok();
    let asked = client.request_local(&grain, Add(1)).await.ok();
    assert!(client.post_local(&grain, Add(1)).await.is_ok());
    let asking = silo.binding().now();
    let answers = async {
        let answers = (reply(refused).await, reply(asked).await);
        (answers, silo.binding().now().saturating_sub(asking))
    };
    let ended = join(answers, running.drain(DrainConfig::default()));
    let ended = in_time(silo.binding(), "the drain of a lone silo", ended).await;
    let ((answers, waited), drained) = ended;
    assert_eq!(
        answers,
        (
            Err(CallError::NoReply),
            Err(CallError::Refused(Refusal::Other))
        )
    );
    let cut_short = Drained {
        cut_short: true,
        ..Drained::default()
    };
    assert_eq!(drained, cut_short);
    assert!(
        waited < RESPONSE_TIMEOUT / 2,
        "what was left behind was given up only after {waited:?}"
    );
}

/// Let every other task that can run do so once.
async fn yielded() {
    let mut ran = false;
    poll_fn(|cx| {
        if ran {
            return Poll::Ready(());
        }
        ran = true;
        cx.waker().wake_by_ref();
        Poll::Pending
    })
    .await;
}

/// How many drains are given up while a queue is handed on: more than any
/// binding of the suite holds values in an unbounded channel.
const GIVEN_UP: usize = 70;

/// A message left behind by a refused save, which a fence that came only
/// afterwards keeps from every activation until its time is over, is
/// reported lost to the fence.
pub async fn messages_a_fence_keeps_after_a_refused_save_are_reported_fenced<H: Harness>(
    binding: H::Binding,
) {
    let (entered, entering) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (release, released) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let saves = SaveGate {
        entered,
        release: released,
    };
    let (entered, mut claiming) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (claim, released) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let claims = SaveGate {
        entered,
        release: released,
    };
    let (left, right, running) = steered_cluster::<H>(
        binding.clone(),
        (Role::Host, Role::Host),
        None,
        fenced_config(FENCE_MARGIN),
        Tuning::LOOSE,
        (Some(saves), (None, None), None, Some(claims), None),
    );
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    assert!(<H::Binding as Binding>::Channels::try_send(&claim, ()).is_ok());
    assert_eq!(count(right, CONFLICTING).await, Ok(0));
    assert_eq!(
        <H::Binding as Binding>::Channels::recv(&mut claiming).await,
        Some(CONFLICTING)
    );
    let release = SaveHold { entering, release }.close(left).await;
    let grain = GrainId::<CounterApi>::new(CONFLICTING);
    let refused = right.request_local(&grain, Add(1)).await.ok();
    assert!(right.post_local(&grain, Add(10)).await.is_ok());
    drop(release);
    assert_eq!(reply(refused).await, Err(CallError::NoReply));
    let asked_again = <H::Binding as Binding>::Channels::recv(&mut claiming);
    assert_eq!(
        in_time(&binding, "claiming the grain again", asked_again).await,
        Some(CONFLICTING)
    );
    running.fencer().fence();
    let reported = async {
        while ask::<_, TallyApi, _>(right, FENCED, Tallied).await == Ok(0) {
            binding.sleep(Duration::from_millis(5)).await;
        }
        ask::<_, TallyApi, _>(right, FENCED, Tallied).await
    };
    let reported = in_time(
        &binding,
        "reporting the message lost to the fence",
        reported,
    );
    assert_eq!(reported.await, Ok(1));
    drop(claim);
}

/// On a silo without a network, a call left behind by a refused save is not
/// given up because as many activations as it may be offered to ended
/// before it found room: it waits, and the next one answers it.
pub async fn requests_behind_a_refused_save_outlast_activations_that_never_start<H: Harness>(
    binding: H::Binding,
) {
    let (entered, mut loading) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (release, released) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let gate = SaveGate {
        entered,
        release: released,
    };
    let deferred = Duration::from_millis(10);
    let counters = HostConfig::builder()
        .mailbox(Capacity::ONE)
        .defer_turns(Capacity::from_const(10))
        .defer_for(Some(deferred))
        .build();
    let config = SiloConfig::builder()
        .response_timeout(RESPONSE_TIMEOUT)
        .delivery_retry_every(deferred)
        .resolve_attempts(NonZeroU32::MIN)
        .build();
    let (silo, _running) = Kit::assembled(
        binding.clone(),
        counters,
        HostConfig::default(),
        HostConfig::default(),
        (Some(gate), config, None),
    );
    let client = Client::new(silo);
    assert!(<H::Binding as Binding>::Channels::try_send(&release, ()).is_ok());
    assert_eq!(
        ask::<_, CounterApi, _>(client, RELAPSING, Note { n: 1 }).await,
        Ok(1)
    );
    let grain = GrainId::<CounterApi>::new(RELAPSING);
    let slow = Slow {
        duration: deferred * 3,
    };
    let read = client.request_local(&grain, slow).await.ok();
    let first = client.request_local(&grain, Add(10)).await.ok();
    let second = client.request_local(&grain, Add(100)).await.ok();
    assert_eq!(reply(read).await, Ok(1));
    for _ in 0..2 {
        let load = <H::Binding as Binding>::Channels::recv(&mut loading);
        assert_eq!(
            in_time(&binding, "loading the grain", load).await,
            Some(RELAPSING)
        );
    }
    binding.sleep(SETTLE).await;
    drop(release);
    assert_eq!(
        reply(first).await,
        Err(CallError::Refused(Refusal::Other)),
        "the activation that could not load the grain gives up its queue"
    );
    assert_eq!(reply(second).await, Ok(100));
}

/// The tally of the messages reported refused, kept without a task each, so
/// that it counts a burst no executor has room for.
const BURST_REFUSED: u32 = 93;

/// Tally a message `undeliverable` was refused, at once.
fn tally_refused<B: Binding + SpawnLocal>(
    silo: &'static Kit<B>,
    undeliverable: &Undeliverable<KitPeer>,
) {
    if undeliverable.loss == Loss::Refused {
        let _tallied = posted_at_once::<B, TallyApi, _>(Client::new(silo), BURST_REFUSED, Bump);
    }
}

/// How many messages wait for each grain of a burst. The silo tells of both
/// queues at once, and its hook does not wait, so both together fit what any
/// binding of the suite holds in an unbounded channel.
const QUEUE: u32 = 30;

/// The messages queued for two grains that fail to start together are all
/// reported.
pub async fn bursts_for_grains_that_cannot_be_loaded_are_all_reported<H: Harness>(
    binding: H::Binding,
) {
    let (entered, entering) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (release, released) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let gate = SaveGate {
        entered,
        release: released,
    };
    let gates: Gates<H::Binding> = (Some(gate), (None, None), None, None, None);
    let roles = (Role::Host, Role::Host);
    let config = ClusterConfig::default();
    let ((left, right, _running), _wires) = wired_cluster::<H>(
        binding.clone(),
        roles,
        None,
        config,
        Tuning::LOOSE,
        gates,
        (None, Some(Ear::Hook(tally_refused::<H::Binding>)), |_| {}),
    );
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    let release = SaveHold { entering, release }.close(left).await;
    for key in [UNREADABLE, ALSO_UNREADABLE] {
        let grain = GrainId::<CounterApi>::new(key);
        for _ in 0..QUEUE {
            assert!(right.post_local(&grain, Add(1)).await.is_ok());
        }
    }
    drop(release);
    let tallied = || async move { ask::<_, TallyApi, _>(right, BURST_REFUSED, Tallied).await };
    let reported = eventually(&binding, || async move { tallied().await == Ok(QUEUE * 2) }).await;
    assert!(reported, "reported {:?} of {}", tallied().await, QUEUE * 2);
}
