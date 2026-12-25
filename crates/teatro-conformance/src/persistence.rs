//! Scenarios for what grains load, save and clear.

use core::time::Duration;

use teatro::CallError;
use teatro::GrainId;
use teatro::system::Load;
use teatro::system::StoreApi;
use teatro_silo::Binding;
use teatro_silo::Client;
use teatro_silo::HostConfig;
use teatro_silo::Silo as _;
use teatro_silo::SiloHandle;
use teatro_silo::SpawnLocal;

use crate::Activations;
use crate::Add;
use crate::BUS;
use crate::CONFLICTING;
use crate::Counter;
use crate::CounterApi;
use crate::Erase;
use crate::Fail;
use crate::Kit;
use crate::Measure;
use crate::MeterApi;
use crate::Note;
use crate::Peek;
use crate::Stash;
use crate::UNCLEARABLE;
use crate::UNREADABLE;
use crate::ask;
use crate::count;
use crate::counters;
use crate::drain_fully;
use crate::drainable;

/// A virtual grain starts from `Default`, keeps its writes and is saved.
pub async fn virtual_grains_start_from_default_and_keep_writes<B: Binding + SpawnLocal>(
    binding: B,
) {
    let client = &Client::new(&Kit::start(binding, None));
    assert_eq!(count(client, 1).await, Ok(0));
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Add(2)).await, Ok(2));
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Add(3)).await, Ok(5));
    assert_eq!(count(client, 2).await, Ok(0));
}

/// A retired activation is reloaded from its store, and `Activated` runs
/// first in every activation.
pub async fn retired_grains_reload_their_saved_state<B: Binding + SpawnLocal>(binding: B) {
    let silo = Kit::start(binding, Some(Duration::from_millis(50)));
    let client = &Client::new(&silo);
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Add(7)).await, Ok(7));
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Activations).await, Ok(1));
    silo.binding().sleep(Duration::from_millis(200)).await;
    assert_eq!(count(client, 1).await, Ok(7));
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Activations).await, Ok(2));
}

/// A failed write turn is saved anyway, even when it asked to skip its
/// save, and its caller gets no reply.
pub async fn failed_write_turns_are_saved_without_a_reply<B: Binding + SpawnLocal>(binding: B) {
    let silo = Kit::start(binding, Some(Duration::from_millis(50)));
    let client = &Client::new(&silo);
    assert_eq!(
        ask::<B, CounterApi, _>(client, 1, Fail).await,
        Err(CallError::NoReply)
    );
    assert_eq!(count(client, 1).await, Ok(1000));
    silo.binding().sleep(Duration::from_millis(200)).await;
    assert_eq!(count(client, 1).await, Ok(1000));
}

/// A write turn that skips its save replies without storing its change.
pub async fn skipped_saves_store_nothing<B: Binding + SpawnLocal>(binding: B) {
    let silo = Kit::start(binding, Some(Duration::from_millis(50)));
    let client = &Client::new(&silo);
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Add(1)).await, Ok(1));
    assert_eq!(
        ask::<B, CounterApi, _>(client, 1, Stash { n: 5 }).await,
        Ok(6)
    );
    assert_eq!(count(client, 1).await, Ok(6));
    silo.binding().sleep(Duration::from_millis(200)).await;
    assert_eq!(count(client, 1).await, Ok(1));
}

/// A skipped save keeps the entity tag, so the next saved turn stores the
/// skipped change along with its own.
pub async fn skipped_saves_keep_the_entity_tag<B: Binding + SpawnLocal>(binding: B) {
    let silo = Kit::start(binding, Some(Duration::from_millis(50)));
    let client = &Client::new(&silo);
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Add(1)).await, Ok(1));
    assert_eq!(
        ask::<B, CounterApi, _>(client, 1, Stash { n: 2 }).await,
        Ok(3)
    );
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Add(3)).await, Ok(6));
    silo.binding().sleep(Duration::from_millis(200)).await;
    assert_eq!(count(client, 1).await, Ok(6));
}

/// A grain never stored that skips its first save is stored as new by the
/// next saved turn.
pub async fn skipped_saves_of_new_grains_stay_new<B: Binding + SpawnLocal>(binding: B) {
    let client = &Client::new(&Kit::start(binding, None));
    assert_eq!(ask::<B, MeterApi, _>(client, BUS, Peek).await, Ok(0));
    assert_eq!(ask::<B, MeterApi, _>(client, BUS, Measure).await, Ok(10));
    assert_eq!(ask::<B, MeterApi, _>(client, BUS, Peek).await, Ok(10));
}

/// A grain whose stored value cannot be read is never activated.
pub async fn unreadable_grains_are_never_activated<B: Binding + SpawnLocal>(binding: B) {
    let client = &Client::new(&Kit::start(binding, None));
    let added = ask::<B, CounterApi, _>(client, UNREADABLE, Add(1)).await;
    assert!(added.is_err(), "{added:?}");
    assert!(count(client, UNREADABLE).await.is_err());
}

/// A write that cannot be saved is not answered, and the next request
/// starts over from the store.
pub async fn conflicting_saves_discard_the_turn<B: Binding + SpawnLocal>(binding: B) {
    let client = &Client::new(&Kit::start(binding, None));
    assert_eq!(
        ask::<B, CounterApi, _>(client, CONFLICTING, Add(1)).await,
        Err(CallError::NoReply)
    );
    assert_eq!(count(client, CONFLICTING).await, Ok(0));
}

/// The count the store holds for counter `key`.
pub(crate) async fn stored<B: Binding>(client: &Client<Kit<B>>, key: u32) -> Option<u32> {
    saved(client, key).await.map(|counter| counter.count)
}

/// What counter `key` last heard of a call, as the store holds it.
pub(crate) async fn report_of<B: Binding>(
    client: &Client<Kit<B>>,
    key: u32,
) -> Option<Result<u32, CallError>> {
    saved(client, key).await?.report
}

/// The counter `key` as the store holds it.
async fn saved<B: Binding>(client: &Client<Kit<B>>, key: u32) -> Option<Counter> {
    let store = GrainId::<StoreApi<Counter>>::new(GrainId::new(key));
    let Ok(awaiting) = client.request_local(&store, Load::new()).await else {
        return None;
    };
    let loaded = awaiting.reply().await.ok().flatten();
    loaded.map(|(counter, _)| counter)
}

/// A silo whose counters defer up to `turns` turns for up to `within`.
pub(crate) fn deferring<B: Binding + SpawnLocal>(
    binding: B,
    idle: Option<Duration>,
    turns: usize,
    within: Option<Duration>,
) -> SiloHandle<Kit<B>> {
    Kit::with(
        binding,
        counters(idle, turns, within),
        HostConfig::default(),
    )
}

/// Deferred turns reply before they are saved, and are saved once enough
/// of them are unsaved.
pub async fn deferred_turns_are_saved_after_enough_turns<B: Binding + SpawnLocal>(binding: B) {
    let client = &Client::new(&deferring(binding, None, 3, None));
    assert_eq!(
        ask::<B, CounterApi, _>(client, 1, Note { n: 1 }).await,
        Ok(1)
    );
    assert_eq!(
        ask::<B, CounterApi, _>(client, 1, Note { n: 1 }).await,
        Ok(2)
    );
    assert_eq!(stored(client, 1).await, Some(0));
    assert_eq!(
        ask::<B, CounterApi, _>(client, 1, Note { n: 1 }).await,
        Ok(3)
    );
    assert_eq!(stored(client, 1).await, Some(3));
}

/// Deferred turns are saved once the first of them waited long enough.
pub async fn deferred_turns_are_saved_after_waiting<B: Binding + SpawnLocal>(binding: B) {
    let silo = deferring(binding, None, 0, Some(Duration::from_millis(50)));
    let client = &Client::new(&silo);
    assert_eq!(
        ask::<B, CounterApi, _>(client, 1, Note { n: 4 }).await,
        Ok(4)
    );
    assert_eq!(stored(client, 1).await, Some(0));
    silo.binding().sleep(Duration::from_millis(200)).await;
    assert_eq!(stored(client, 1).await, Some(4));
}

/// A stream of deferred turns does not hold back their save.
pub async fn busy_grains_save_deferred_turns_in_time<B: Binding + SpawnLocal>(binding: B) {
    let silo = deferring(binding, None, 0, Some(Duration::from_millis(50)));
    let client = &Client::new(&silo);
    for _ in 0..20 {
        assert!(
            ask::<B, CounterApi, _>(client, 1, Note { n: 1 })
                .await
                .is_ok()
        );
        silo.binding().sleep(Duration::from_millis(10)).await;
    }
    assert!(stored(client, 1).await.is_some_and(|count| count > 0));
}

/// A turn that saves stores the deferred turns before it.
pub async fn saved_turns_store_deferred_ones<B: Binding + SpawnLocal>(binding: B) {
    let client = &Client::new(&deferring(binding, None, 10, None));
    assert_eq!(
        ask::<B, CounterApi, _>(client, 1, Note { n: 2 }).await,
        Ok(2)
    );
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Add(1)).await, Ok(3));
    assert_eq!(stored(client, 1).await, Some(3));
}

/// Deferred turns are saved before their activation retires.
pub async fn retiring_activations_save_deferred_turns<B: Binding + SpawnLocal>(binding: B) {
    let silo = deferring(binding, Some(Duration::from_millis(50)), 10, None);
    let client = &Client::new(&silo);
    assert_eq!(
        ask::<B, CounterApi, _>(client, 1, Note { n: 2 }).await,
        Ok(2)
    );
    silo.binding().sleep(Duration::from_millis(200)).await;
    assert_eq!(stored(client, 1).await, Some(2));
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Activations).await, Ok(2));
}

/// Deferred turns whose save fails are lost, although their callers saw
/// them succeed, and the activation ends.
pub async fn failed_saves_lose_deferred_turns<B: Binding + SpawnLocal>(binding: B) {
    let client = &Client::new(&deferring(binding, None, 2, None));
    assert_eq!(
        ask::<B, CounterApi, _>(client, CONFLICTING, Note { n: 1 }).await,
        Ok(1)
    );
    assert_eq!(
        ask::<B, CounterApi, _>(client, CONFLICTING, Note { n: 1 }).await,
        Ok(2)
    );
    assert_eq!(count(client, CONFLICTING).await, Ok(0));
    assert_eq!(
        ask::<B, CounterApi, _>(client, CONFLICTING, Activations).await,
        Ok(2)
    );
}

/// Without bounds on deferring, a deferred turn is saved like any other.
pub async fn unbounded_hosts_save_deferred_turns_at_once<B: Binding + SpawnLocal>(binding: B) {
    let client = &Client::new(&Kit::start(binding, None));
    assert_eq!(
        ask::<B, CounterApi, _>(client, 1, Note { n: 2 }).await,
        Ok(2)
    );
    assert_eq!(stored(client, 1).await, Some(2));
}

/// A turn that clears its grain deletes it from the store before it
/// replies, and the activation keeps its state; once it retired, the grain
/// starts over from `Default`, as one never stored.
pub async fn cleared_grains_leave_no_stored_value<B: Binding + SpawnLocal>(binding: B) {
    let silo = Kit::start(binding, Some(Duration::from_millis(50)));
    let client = &Client::new(&silo);
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Add(3)).await, Ok(3));
    assert_eq!(stored(client, 1).await, Some(3));
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Erase).await, Ok(3));
    assert_eq!(stored(client, 1).await, None);
    assert_eq!(count(client, 1).await, Ok(3));
    silo.binding().sleep(Duration::from_millis(200)).await;
    assert_eq!(stored(client, 1).await, None);
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Activations).await, Ok(1));
    assert_eq!(count(client, 1).await, Ok(0));
}

/// Clearing a grain the store no longer holds succeeds, and the activation
/// stays.
pub async fn clearing_cleared_grains_again_replies<B: Binding + SpawnLocal>(binding: B) {
    let client = &Client::new(&Kit::start(binding, None));
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Add(3)).await, Ok(3));
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Erase).await, Ok(3));
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Erase).await, Ok(3));
    assert_eq!(stored(client, 1).await, None);
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Activations).await, Ok(1));
}

/// A turn that saves after a clear stores the grain again, as a new one.
pub async fn saves_after_a_clear_store_the_grain_again<B: Binding + SpawnLocal>(binding: B) {
    let silo = Kit::start(binding, Some(Duration::from_millis(50)));
    let client = &Client::new(&silo);
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Add(3)).await, Ok(3));
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Erase).await, Ok(3));
    assert_eq!(stored(client, 1).await, None);
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Add(2)).await, Ok(5));
    assert_eq!(stored(client, 1).await, Some(5));
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Add(1)).await, Ok(6));
    silo.binding().sleep(Duration::from_millis(200)).await;
    assert_eq!(stored(client, 1).await, Some(6));
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Activations).await, Ok(2));
}

/// A clear supersedes the deferred turns before it: they are saved
/// neither once they waited long enough nor when the silo drains.
pub async fn clears_supersede_deferred_turns<B: Binding + SpawnLocal>(binding: B) {
    let (silo, running) = Kit::running(
        binding,
        counters(None, 10, Some(Duration::from_millis(50))),
        HostConfig::default(),
    );
    let client = &Client::new(&silo);
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Add(1)).await, Ok(1));
    assert_eq!(
        ask::<B, CounterApi, _>(client, 1, Note { n: 2 }).await,
        Ok(3)
    );
    assert_eq!(stored(client, 1).await, Some(1));
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Erase).await, Ok(3));
    assert_eq!(stored(client, 1).await, None);
    silo.binding().sleep(Duration::from_millis(200)).await;
    assert_eq!(stored(client, 1).await, None);
    drain_fully(&running).await;
    assert_eq!(stored(client, 1).await, None);
}

/// A turn deferred after a clear stores the grain again once it is saved.
pub async fn deferred_turns_after_a_clear_store_the_grain_again<B: Binding + SpawnLocal>(
    binding: B,
) {
    let (silo, running) = drainable(binding);
    let client = &Client::new(&silo);
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Add(1)).await, Ok(1));
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Erase).await, Ok(1));
    assert_eq!(
        ask::<B, CounterApi, _>(client, 1, Note { n: 2 }).await,
        Ok(3)
    );
    assert_eq!(stored(client, 1).await, None);
    drain_fully(&running).await;
    assert_eq!(stored(client, 1).await, Some(3));
}

/// A clear the store refuses is reported as a failed save is: its caller
/// gets no reply, the activation ends, and the store keeps the grain.
pub async fn failed_clears_are_reported_like_failed_saves<B: Binding + SpawnLocal>(binding: B) {
    let client = &Client::new(&Kit::start(binding, None));
    assert_eq!(
        ask::<B, CounterApi, _>(client, UNCLEARABLE, Add(1)).await,
        Ok(1)
    );
    assert_eq!(
        ask::<B, CounterApi, _>(client, UNCLEARABLE, Erase).await,
        Err(CallError::NoReply)
    );
    assert_eq!(stored(client, UNCLEARABLE).await, Some(1));
    assert_eq!(
        ask::<B, CounterApi, _>(client, UNCLEARABLE, Activations).await,
        Ok(2)
    );
}
