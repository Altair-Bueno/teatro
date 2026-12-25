//! What the drain of one silo does with its grains.

use core::pin::pin;
use core::time::Duration;

use futures_util::future::join;
use futures_util::future::select;
use teatro::CallError;
use teatro::GrainId;
use teatro::Refusal;
use teatro::runtime::Fingerprint;
use teatro::system::Hosting;
use teatro_silo::Binding;
use teatro_silo::Capacity;
use teatro_silo::Channels as _;
use teatro_silo::Client;
use teatro_silo::ClusterConfig;
use teatro_silo::DrainConfig;
use teatro_silo::Drained;
use teatro_silo::HostConfig;
use teatro_silo::Running;
use teatro_silo::Silo as _;
use teatro_silo::SpawnLocal;

use crate::Add;
use crate::Advertises;
use crate::Busy;
use crate::CONFLICTING;
use crate::CounterApi;
use crate::Erase;
use crate::HELD;
use crate::Harness;
use crate::Kit;
#[cfg(doc)]
use crate::LEFT;
use crate::Note;
use crate::RESPONSE_TIMEOUT;
use crate::RIGHT;
use crate::Role;
use crate::SaveGate;
use crate::Tuning;
use crate::UNCLEARABLE;
use crate::advertised;
use crate::ask;
use crate::count;
use crate::directory;
use crate::drain_fully;
use crate::eventually;
use crate::reply;
use crate::stored;
use crate::tuned_cluster;

/// Counter settings retiring after `idle` and deferring up to `turns`
/// turns for up to `within`.
pub(crate) fn counters(
    idle: Option<Duration>,
    turns: usize,
    within: Option<Duration>,
) -> HostConfig {
    HostConfig::builder()
        .idle(idle)
        .defer_turns(Capacity::from_const(turns))
        .defer_for(within)
        .build()
}

/// A silo whose counters never retire and defer up to ten turns, with the
/// handle that drains it.
pub(crate) fn drainable<B: Binding + SpawnLocal>(binding: B) -> (&'static Kit<B>, Running<Kit<B>>) {
    Kit::running(binding, counters(None, 10, None), HostConfig::default())
}

/// A drain whose activation could not save the turns it deferred reports
/// it, rather than ending cleanly while those turns are lost; the other
/// activations save theirs.
pub async fn drains_report_failed_final_saves<H: Harness>(binding: H::Binding) {
    let (silo, running) = drainable(binding);
    let client = Client::new(silo);
    assert_eq!(
        ask::<_, CounterApi, _>(client, CONFLICTING, Note { n: 1 }).await,
        Ok(1)
    );
    assert_eq!(
        ask::<_, CounterApi, _>(client, 1, Note { n: 2 }).await,
        Ok(2)
    );
    let drained = running.drain(DrainConfig::default()).await;
    assert_eq!(
        drained,
        Drained {
            cut_short: false,
            unsaved: 1,
            unfinished: 0,
            unwoken: 0,
            kept: 0,
        },
        "the lost turns went unreported"
    );
    assert_eq!(stored(client, CONFLICTING).await, Some(0));
    assert_eq!(stored(client, 1).await, Some(2));
}

/// Drain a silo whose counter `key` deferred `notes` turns and is running
/// the turn that `last` sends it, whose save, clear or flush of deferred
/// turns the store refuses only once the drain began: that turn is answered
/// `answered`, and the drain reports as many activations that lost deferred
/// turns as `unsaved` says.
pub(crate) async fn refused_during_a_drain<H: Harness>(
    binding: H::Binding,
    (key, notes): (u32, u32),
    last: impl AsyncFnOnce(
        Client<Kit<H::Binding>>,
        GrainId<CounterApi>,
    ) -> Option<teatro_silo::Awaiting<Kit<H::Binding>, u32>>,
    answered: Result<u32, CallError>,
    unsaved: usize,
) {
    let tuning = Tuning {
        defer_turns: Capacity::from_const(2),
        ..Tuning::LOOSE
    };
    let (entered, mut entering) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (release, released) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let gate = SaveGate {
        entered,
        release: released,
    };
    let (left, right, running) = tuned_cluster::<H>(
        binding.clone(),
        (Role::Host, Role::Host),
        None,
        ClusterConfig::default(),
        tuning,
        Some(gate),
        None,
    );
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    assert_eq!(count(right, key).await, Ok(0));
    for n in 1..=notes {
        assert_eq!(
            ask::<_, CounterApi, _>(right, key, Note { n: 1 }).await,
            Ok(n)
        );
    }
    let holding = left
        .request_local(&GrainId::<CounterApi>::new(HELD), Add(1))
        .await
        .ok();
    assert_eq!(
        <H::Binding as Binding>::Channels::recv(&mut entering).await,
        Some(HELD),
        "the store never held a save"
    );
    let asked = last(right, GrainId::new(key)).await;
    let (drained, ()) = join(running.drain(DrainConfig::default()), async {
        drains_beside(&binding, left).await;
        drop(release);
    })
    .await;
    assert_eq!(reply(holding).await, Ok(1));
    assert_eq!(reply(asked).await, answered);
    assert_eq!(
        drained,
        Drained {
            unsaved,
            ..Drained::default()
        },
        "the drain miscounted the activations that lost deferred turns"
    );
}

/// Wait until [`RIGHT`] told the directory that it drains, while [`LEFT`]
/// still hosts counters. Its activators were told of the drain before.
pub(crate) async fn drains_beside<B: Binding>(binding: &B, client: Client<Kit<B>>) {
    let counters = Fingerprint::interface::<CounterApi>();
    let told = eventually(binding, || async move {
        directory(client, Advertises(RIGHT, counters)).await == Ok(Some(Hosting::Draining))
    })
    .await;
    assert!(told, "the silo never told of its drain");
}

/// A drain during which a queued turn's save is refused reports the turns
/// its activation had deferred before, which are lost with it although
/// their callers saw them succeed.
pub async fn drains_report_turns_lost_to_a_refused_save<H: Harness>(binding: H::Binding) {
    let last = async |right: Client<Kit<H::Binding>>, grain| {
        right.request_local(&grain, Add(1)).await.ok()
    };
    let answered = Err(CallError::NoReply);
    refused_during_a_drain::<H>(binding, (CONFLICTING, 1), last, answered, 1).await;
}

/// A drain during which a queued turn's clear is refused reports the turns
/// its activation had deferred before.
pub async fn drains_report_turns_lost_to_a_refused_clear<H: Harness>(binding: H::Binding) {
    let last =
        async |right: Client<Kit<H::Binding>>, grain| right.request_local(&grain, Erase).await.ok();
    let answered = Err(CallError::NoReply);
    refused_during_a_drain::<H>(binding, (UNCLEARABLE, 1), last, answered, 1).await;
}

/// A drain during which the save that enough deferred turns trigger is
/// refused reports them.
pub async fn drains_report_turns_lost_to_a_refused_flush<H: Harness>(binding: H::Binding) {
    let last = async |right: Client<Kit<H::Binding>>, grain| {
        right.request_local(&grain, Note { n: 1 }).await.ok()
    };
    let answered = Ok(2);
    refused_during_a_drain::<H>(binding, (CONFLICTING, 1), last, answered, 1).await;
}

/// A drain during which a turn's save is refused reports nothing lost when
/// its activation had deferred no turn: the turn's caller got no reply.
pub async fn drains_do_not_report_refused_turns_without_deferred_ones<H: Harness>(
    binding: H::Binding,
) {
    let last = async |right: Client<Kit<H::Binding>>, grain| {
        right.request_local(&grain, Add(1)).await.ok()
    };
    let answered = Err(CallError::NoReply);
    refused_during_a_drain::<H>(binding, (CONFLICTING, 0), last, answered, 0).await;
}

/// Draining saves deferred turns, without an idle timeout or a bound
/// reached.
pub async fn draining_saves_deferred_turns<B: Binding + SpawnLocal>(binding: B) {
    let (silo, running) = drainable(binding);
    let client = Client::new(silo);
    assert_eq!(
        ask::<B, CounterApi, _>(client, 1, Note { n: 2 }).await,
        Ok(2)
    );
    assert_eq!(stored(client, 1).await, Some(0));
    drain_fully(&running).await;
    assert_eq!(stored(client, 1).await, Some(2));
}

/// Requests queued when draining starts are all handled.
pub async fn draining_handles_queued_requests<B: Binding + SpawnLocal>(binding: B) {
    let (silo, running) = drainable(binding);
    let client = Client::new(silo);
    assert_eq!(count(client, 1).await, Ok(0));
    let (busy, (added, ())) = join(
        ask::<B, CounterApi, _>(
            client,
            1,
            Busy {
                duration: Duration::from_millis(100),
            },
        ),
        join(
            async {
                silo.binding().sleep(Duration::from_millis(10)).await;
                ask::<B, CounterApi, _>(client, 1, Add(1)).await
            },
            async {
                silo.binding().sleep(Duration::from_millis(30)).await;
                drain_fully(&running).await;
            },
        ),
    )
    .await;
    assert_eq!(busy, Ok(()));
    assert_eq!(added, Ok(1));
    assert_eq!(stored(client, 1).await, Some(1));
}

/// Draining waits for a turn outlasting the response timeout.
pub async fn draining_outlasts_the_response_timeout<B: Binding + SpawnLocal>(binding: B) {
    let (silo, running) = drainable(binding);
    let client = Client::new(silo);
    assert_eq!(
        ask::<B, CounterApi, _>(client, 1, Note { n: 3 }).await,
        Ok(3)
    );
    let long = RESPONSE_TIMEOUT.saturating_add(Duration::from_millis(200));
    let (_timed_out, ()) = join(
        ask::<B, CounterApi, _>(client, 1, Busy { duration: long }),
        async {
            silo.binding().sleep(Duration::from_millis(20)).await;
            drain_fully(&running).await;
        },
    )
    .await;
    assert_eq!(stored(client, 1).await, Some(3));
}

/// A drained silo starts no activation and hands requests back.
pub async fn drained_grains_refuse_requests<B: Binding + SpawnLocal>(binding: B) {
    let (silo, running) = drainable(binding);
    let client = Client::new(silo);
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Add(1)).await, Ok(1));
    drain_fully(&running).await;
    assert_eq!(
        ask::<B, CounterApi, _>(client, 1, Add(1)).await,
        Err(CallError::Refused(Refusal::Other))
    );
    assert_eq!(
        ask::<B, CounterApi, _>(client, 2, Add(1)).await,
        Err(CallError::Refused(Refusal::Other))
    );
    assert_eq!(stored(client, 1).await, Some(1));
    assert_eq!(stored(client, 2).await, None);
}

/// Draining a silo without activations, or draining it again, returns.
pub async fn draining_twice_returns<B: Binding + SpawnLocal>(binding: B) {
    let (_silo, running) = drainable(binding);
    drain_fully(&running).await;
    drain_fully(&running).await;
}

/// A drain started after an abandoned one, while a turn runs, still waits
/// for the activation to end.
pub async fn draining_after_an_abandoned_drain_waits<B: Binding + SpawnLocal>(binding: B) {
    let (silo, running) = drainable(binding);
    let client = Client::new(silo);
    assert_eq!(
        ask::<B, CounterApi, _>(client, 1, Note { n: 2 }).await,
        Ok(2)
    );
    let busy = ask::<B, CounterApi, _>(
        client,
        1,
        Busy {
            duration: Duration::from_millis(200),
        },
    );
    let (busy, ()) = join(busy, async {
        silo.binding().sleep(Duration::from_millis(10)).await;
        let abandoned = pin!(running.drain(DrainConfig::default()));
        let _gave_up = select(
            abandoned,
            pin!(silo.binding().sleep(Duration::from_millis(20))),
        )
        .await;
        drain_fully(&running).await;
        assert_eq!(stored(client, 1).await, Some(2));
    })
    .await;
    assert_eq!(busy, Ok(()));
}
