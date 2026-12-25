//! The stores of the suite, and those a test holds back.

use alloc::collections::BTreeMap;
use core::convert::Infallible;
use core::fmt;
use core::future::Future;
use core::future::ready;

use derive_where::derive_where;
use teatro::Grain;
use teatro::GrainInterface;
use teatro::LocalHandle;
use teatro::Pinned;
use teatro::Virtual;
use teatro::system::Clear;
use teatro::system::Conflict;
use teatro::system::ETag;
use teatro::system::Load;
use teatro::system::Save;
use teatro::system::Saved;
use teatro::system::StoreApi;
use teatro_silo::Binding;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::MemoryStore;
use teatro_silo::MemoryStores;
use teatro_silo::Scans;
use teatro_silo::Stores;

use crate::ALSO_UNREADABLE;
use crate::CONFLICTING;
use crate::Counter;
use crate::CounterTables;
use crate::Gated;
use crate::RELAPSING;
use crate::UNCLEARABLE;
use crate::UNREADABLE;
use crate::UNSAVABLE;
use crate::reminders::lookouts::KitScanner;

/// Stores grains of type `G` in memory; loads of [`UNREADABLE`] and
/// [`ALSO_UNREADABLE`] fail, the
/// second save of [`CONFLICTING`] conflicts: the first write turn after the
/// `Activated` turn of its first activation, and every save of
/// [`UNSAVABLE`] and clear of [`UNCLEARABLE`] conflicts. The second save of
/// [`RELAPSING`] conflicts too, and its second load fails.
#[derive_where(Default)]
#[derive(teatro::LocalDispatch)]
pub struct KitStore<G> {
    pub(crate) grains: BTreeMap<u32, (G, ETag)>,
    pub(crate) issued: u64,
    pub(crate) conflicting_saves: u32,
    /// The loads and the saves of [`RELAPSING`].
    pub(crate) relapsing: (u32, u32),
}

impl<G> fmt::Debug for KitStore<G> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("KitStore")
    }
}

impl<G: Virtual> Grain for KitStore<G> {
    type Interface = StoreApi<G>;
    type Error = ();
}

impl<G: Virtual> Pinned for KitStore<G> {}

impl<G, C> LocalHandle<Load<G>, C> for KitStore<G>
where
    G: Virtual<Interface: GrainInterface<Key = u32>> + Clone,
    C: teatro::Activation<Interface = StoreApi<G>>,
{
    fn handle(
        &mut self,
        _: Load<G>,
        cx: &mut C,
    ) -> impl Future<Output = Result<Option<(G, ETag)>, ()>> {
        let key = *cx.id().key().key();
        if key == RELAPSING {
            self.relapsing.0 += 1;
        }
        ready(
            if matches!(key, UNREADABLE | ALSO_UNREADABLE)
                || (key == RELAPSING && self.relapsing.0 == 2)
            {
                Err(())
            } else {
                Ok(self.grains.get(&key).map(|(g, tag)| (g.clone(), *tag)))
            },
        )
    }
}

impl<G, C> LocalHandle<Save<G>, C> for KitStore<G>
where
    G: Virtual<Interface: GrainInterface<Key = u32>> + Clone,
    C: teatro::Activation<Interface = StoreApi<G>>,
{
    fn handle(
        &mut self,
        Save { grain, expected }: Save<G>,
        cx: &mut C,
    ) -> impl Future<Output = Result<Saved<G>, ()>> {
        let key = *cx.id().key().key();
        let current = self.grains.get(&key).map(|(_, tag)| *tag);
        if key == CONFLICTING {
            self.conflicting_saves += 1;
        }
        if key == RELAPSING {
            self.relapsing.1 += 1;
        }
        let conflict = key == UNSAVABLE
            || (key == CONFLICTING && self.conflicting_saves == 2)
            || (key == RELAPSING && self.relapsing.1 == 2);
        let outcome = if !conflict && current == expected {
            self.issued += 1;
            let tag = ETag(self.issued);
            self.grains.insert(key, (grain.clone(), tag));
            Ok(tag)
        } else {
            Err(Conflict)
        };
        ready(Ok(Saved { grain, outcome }))
    }
}

impl<G, C> LocalHandle<Clear<G>, C> for KitStore<G>
where
    G: Virtual<Interface: GrainInterface<Key = u32>> + Clone,
    C: teatro::Activation<Interface = StoreApi<G>>,
{
    fn handle(
        &mut self,
        clear: Clear<G>,
        cx: &mut C,
    ) -> impl Future<Output = Result<Result<(), Conflict>, ()>> {
        let key = *cx.id().key().key();
        let current = self.grains.get(&key).map(|(_, tag)| *tag);
        let outcome = if key != UNCLEARABLE && current == clear.expected {
            self.grains.remove(&key);
            Ok(())
        } else {
            Err(Conflict)
        };
        ready(Ok(outcome))
    }
}

/// Hands out memory stores that count as outliving their silo, standing in
/// for a store that does, such as one on a server that all silos share.
pub(crate) struct LastingStores;

impl<G: Virtual> Stores<G> for LastingStores {
    type Grain = MemoryStore<G>;

    fn grain(&self) -> MemoryStore<G> {
        MemoryStores.grain()
    }
}

impl<G: Virtual> Scans<G> for LastingStores {
    type Scanner = KitScanner<G>;

    fn scanner(&self) -> KitScanner<G> {
        KitScanner::default()
    }
}

/// The store of the counters' reminder grains: a [`MemoryStore`] whose saves
/// of the reminders of counter [`HELD`] wait at its [`SaveGate`], when it has
/// one.
#[derive(teatro::LocalDispatch)]
pub struct HeldTables<B: Binding> {
    pub(crate) store: MemoryStore<CounterTables>,
    pub(crate) gate: Option<SaveGate<B>>,
}

impl<B: Binding> fmt::Debug for HeldTables<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HeldTables")
            .field("gated", &self.gate.is_some())
            .finish_non_exhaustive()
    }
}

impl<B: Binding> Grain for HeldTables<B> {
    type Interface = StoreApi<CounterTables>;
    type Error = Infallible;
}

impl<B: Binding> Pinned for HeldTables<B> {}

impl<B, C> LocalHandle<Load<CounterTables>, C> for HeldTables<B>
where
    B: Binding,
    C: teatro::Activation<Interface = StoreApi<CounterTables>>,
{
    fn handle(
        &mut self,
        load: Load<CounterTables>,
        cx: &mut C,
    ) -> impl Future<Output = Result<Option<(CounterTables, ETag)>, Infallible>> {
        LocalHandle::handle(&mut self.store, load, cx)
    }
}

impl<B, C> LocalHandle<Clear<CounterTables>, C> for HeldTables<B>
where
    B: Binding,
    C: teatro::Activation<Interface = StoreApi<CounterTables>>,
{
    fn handle(
        &mut self,
        clear: Clear<CounterTables>,
        cx: &mut C,
    ) -> impl Future<Output = Result<Result<(), Conflict>, Infallible>> {
        LocalHandle::handle(&mut self.store, clear, cx)
    }
}

impl<B, C> LocalHandle<Save<CounterTables>, C> for HeldTables<B>
where
    B: Binding,
    C: teatro::Activation<Interface = StoreApi<CounterTables>>,
{
    async fn handle(
        &mut self,
        save: Save<CounterTables>,
        cx: &mut C,
    ) -> Result<Saved<CounterTables>, Infallible> {
        let key = *cx.id().key().key();
        if key == HELD
            && let Some(gate) = &mut self.gate
        {
            let _test_gone = B::Channels::try_send(&gate.entered, key);
            let _released_or_gone = B::Channels::recv(&mut gate.release).await;
        }
        LocalHandle::handle(&mut self.store, save, cx).await
    }
}

/// Key of the counter whose saves a [`HeldStore`] holds.
pub const HELD: u32 = 15;

/// Key of the counter whose loads a [`HeldStore`] holds.
pub const STARTING: u32 = 16;

/// Key of the counter whose activations store nothing before a message
/// makes them.
pub const QUIET: u32 = 901;

/// What holds the saves of counter [`HELD`] once it counts above zero, and
/// its clears, and the loads of counter [`STARTING`]: each tells `entered` the
/// key and waits for a value on `release`, or for every sender of `release` to
/// be gone.
#[derive_where(Debug)]
#[derive_where(skip_inner)]
pub struct SaveGate<B: Binding> {
    /// Told the key of each held save as it starts.
    pub entered: <B::Channels as Channels>::Sender<u32>,
    /// Lets one held save through per value.
    pub release: <B::Channels as Channels>::Receiver<()>,
}

/// A [`SaveGate`], and the test's ends of it: where it learns which key
/// reached the gate, and what lets each through.
pub(crate) fn save_gate<B: Binding>() -> (SaveGate<B>, Gated<B>) {
    let (entered, entering) = B::Channels::channel(Capacity::Unbounded);
    let (release, released) = B::Channels::channel(Capacity::Unbounded);
    let gate = SaveGate {
        entered,
        release: released,
    };
    (gate, (entering, release))
}

/// The counters' store of the suite's cluster: a [`KitStore`] whose saves
/// of counter [`HELD`] counting above zero, its clears, and loads of counter
/// [`STARTING`], wait at its [`SaveGate`], when it has one.
#[derive(teatro::LocalDispatch)]
pub struct HeldStore<B: Binding> {
    store: KitStore<Counter>,
    gate: Option<SaveGate<B>>,
}

impl<B: Binding> fmt::Debug for HeldStore<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HeldStore")
            .field("gated", &self.gate.is_some())
            .finish_non_exhaustive()
    }
}

impl<B: Binding> HeldStore<B> {
    /// An empty store holding saves at `gate`, when given.
    #[must_use]
    pub fn new(gate: Option<SaveGate<B>>) -> Self {
        Self {
            store: KitStore::default(),
            gate,
        }
    }
}

impl<B: Binding> Grain for HeldStore<B> {
    type Interface = StoreApi<Counter>;
    type Error = ();
}

impl<B: Binding> Pinned for HeldStore<B> {}

impl<B, C> LocalHandle<Load<Counter>, C> for HeldStore<B>
where
    B: Binding,
    C: teatro::Activation<Interface = StoreApi<Counter>>,
{
    async fn handle(
        &mut self,
        load: Load<Counter>,
        cx: &mut C,
    ) -> Result<Option<(Counter, ETag)>, ()> {
        let key = *cx.id().key().key();
        if (key == STARTING || key == RELAPSING)
            && let Some(gate) = &mut self.gate
        {
            let _test_gone = B::Channels::try_send(&gate.entered, key);
            let _released_or_gone = B::Channels::recv(&mut gate.release).await;
        }
        self.store.handle(load, cx).await
    }
}

impl<B, C> LocalHandle<Save<Counter>, C> for HeldStore<B>
where
    B: Binding,
    C: teatro::Activation<Interface = StoreApi<Counter>>,
{
    async fn handle(&mut self, save: Save<Counter>, cx: &mut C) -> Result<Saved<Counter>, ()> {
        let key = *cx.id().key().key();
        if key == HELD
            && save.grain.count > 0
            && let Some(gate) = &mut self.gate
        {
            let _test_gone = B::Channels::try_send(&gate.entered, key);
            let _released_or_gone = B::Channels::recv(&mut gate.release).await;
        }
        self.store.handle(save, cx).await
    }
}

impl<B, C> LocalHandle<Clear<Counter>, C> for HeldStore<B>
where
    B: Binding,
    C: teatro::Activation<Interface = StoreApi<Counter>>,
{
    async fn handle(
        &mut self,
        clear: Clear<Counter>,
        cx: &mut C,
    ) -> Result<Result<(), Conflict>, ()> {
        let key = *cx.id().key().key();
        if key == HELD
            && let Some(gate) = &mut self.gate
        {
            let _test_gone = B::Channels::try_send(&gate.entered, key);
            let _released_or_gone = B::Channels::recv(&mut gate.release).await;
        }
        self.store.handle(clear, cx).await
    }
}
