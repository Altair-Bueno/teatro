//! Where state is kept.

use alloc::fmt;
use alloc::vec::Vec;
use core::convert::Infallible;
use core::future::Future;
use core::future::ready;
use core::hash::Hash;
use core::marker::PhantomData;

use derive_where::derive_where;
use duplicate::duplicate;
use hashbrown::HashMap;
use teatro::Activation;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Handle;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::Pinned;
use teatro::Virtual;
use teatro::system::Clear;
use teatro::system::Conflict;
use teatro::system::ETag;
use teatro::system::Load;
use teatro::system::Save;
use teatro::system::Saved;
use teatro::system::Scan;
use teatro::system::ScanApi;
use teatro::system::ScanPage;
use teatro::system::StoreApi;

pub use crate::stored::Scans;
pub use crate::stored::Stores;

type Key<G> = GrainId<<G as Grain>::Interface>;

/// Keeps virtual grains of type `G` in memory, as clones, for silos whose
/// grains need not outlive a reset, and for tests.
///
/// - Loading answers `None` only for grains never stored, or cleared.
/// - Every successful save issues an [`ETag`] greater than any before it.
/// - A save or clear expecting another [`ETag`] than the stored one is a
///   [`Conflict`].
///
/// One instance serves every grain of type `G` on its silo: pin it for all
/// keys.
///
/// The store belongs to its silo. In a cluster, a grain that is next
/// activated on another silo starts from `Default` there, and its stored
/// value waits in the memory of the silo that saved it. That happens after a
/// drain, a fence or a crash, and also after an ordinary idle retirement:
/// a retired activation releases its claim, and the next message may
/// activate the grain on another silo. Grains that cannot leave their silo,
/// placed [`NextTo`](teatro::NextTo) a capability the silo pins or hosted on
/// one silo only, are not affected. To keep state across silos, hand the
/// grains a store that all silos share, such as the `NatsStore` of
/// `teatro-nats`.
#[derive_where(Default)]
#[derive(LocalDispatch, Dispatch)]
pub struct MemoryStore<G: Virtual> {
    grains: HashMap<Key<G>, (G, ETag)>,
    issued: u64,
}

impl<G: Virtual> fmt::Debug for MemoryStore<G> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MemoryStore")
            .field("grains", &self.grains.len())
            .finish_non_exhaustive()
    }
}

/// Hands out a new [`MemoryStore`] for each type of virtual grain.
///
/// Every silo that uses it has stores of its own: see [`MemoryStore`] for
/// what that means for a grain activated on another silo. They end with
/// their silo, and say so through [`Stores::outlives_silo`].
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct MemoryStores;

impl<G: Virtual> Stores<G> for MemoryStores {
    type Grain = MemoryStore<G>;

    fn grain(&self) -> MemoryStore<G> {
        MemoryStore::default()
    }

    fn outlives_silo(&self) -> bool {
        false
    }
}

impl<G: Virtual> Scans<G> for MemoryStores {
    type Scanner = MemoryScanner<G>;

    fn scanner(&self) -> MemoryScanner<G> {
        MemoryScanner::default()
    }
}

/// The [`ScanApi`] grain of [`MemoryStores`], which finds no grain, also
/// while a [`MemoryStore`] holds some.
///
/// A scan is for finding what an earlier silo left behind, and these stores
/// end with their silo.
#[derive_where(Debug, Default)]
#[derive(LocalDispatch, Dispatch)]
pub struct MemoryScanner<G>(PhantomData<fn() -> G>);

impl<G: Virtual> Grain for MemoryScanner<G> {
    type Interface = ScanApi<G>;
    type Error = Infallible;
}

impl<G: Virtual> Pinned for MemoryScanner<G> {}

impl<G: Virtual> Grain for MemoryStore<G> {
    type Interface = StoreApi<G>;
    type Error = Infallible;
}

impl<G: Virtual> Pinned for MemoryStore<G> {}

impl<G> MemoryStore<G>
where
    G: Virtual + Clone,
    <G::Interface as GrainInterface>::Key: Hash,
{
    fn current(&self, key: &Key<G>) -> Option<ETag> {
        self.grains.get(key).map(|(_, tag)| *tag)
    }

    fn load(&self, key: &Key<G>) -> Option<(G, ETag)> {
        self.grains
            .get(key)
            .map(|(grain, tag)| (grain.clone(), *tag))
    }

    fn save(&mut self, key: &Key<G>, Save { grain, expected }: Save<G>) -> Saved<G> {
        let outcome = if self.current(key) == expected {
            self.issued += 1;
            let tag = ETag(self.issued);
            self.grains.insert(key.clone(), (grain.clone(), tag));
            Ok(tag)
        } else {
            Err(Conflict)
        };
        Saved { grain, outcome }
    }

    fn clear(&mut self, key: &Key<G>, clear: &Clear<G>) -> Result<(), Conflict> {
        if self.current(key) == clear.expected {
            self.grains.remove(key);
            Ok(())
        } else {
            Err(Conflict)
        }
    }
}

duplicate! {
    [
        handle_trait maybe_send shared_bounds scanned_bounds;
        [LocalHandle] [] [] [];
        [Handle] [+ Send] [+ Send + Sync] [Send];
    ]
    impl<G, C> handle_trait<Scan<G>, C> for MemoryScanner<G>
    where
        G: Virtual,
        <G::Interface as GrainInterface>::Key: scanned_bounds,
    {
        fn handle(
            &mut self,
            _: Scan<G>,
            _: &mut C,
        ) -> impl Future<Output = Result<ScanPage<G::Interface>, Infallible>> maybe_send {
            ready(Ok(ScanPage {
                ids: Vec::new(),
                next: None,
            }))
        }
    }

    impl<G, C> handle_trait<Load<G>, C> for MemoryStore<G>
    where
        G: Virtual + Clone shared_bounds,
        <G::Interface as GrainInterface>::Key: Hash shared_bounds,
        C: Activation<Interface = StoreApi<G>>,
    {
        fn handle(
            &mut self,
            _: Load<G>,
            cx: &mut C,
        ) -> impl Future<Output = Result<Option<(G, ETag)>, Infallible>> maybe_send {
            ready(Ok(self.load(cx.id().key())))
        }
    }

    impl<G, C> handle_trait<Save<G>, C> for MemoryStore<G>
    where
        G: Virtual + Clone shared_bounds,
        <G::Interface as GrainInterface>::Key: Hash shared_bounds,
        C: Activation<Interface = StoreApi<G>>,
    {
        fn handle(
            &mut self,
            save: Save<G>,
            cx: &mut C,
        ) -> impl Future<Output = Result<Saved<G>, Infallible>> maybe_send {
            ready(Ok(self.save(cx.id().key(), save)))
        }
    }

    impl<G, C> handle_trait<Clear<G>, C> for MemoryStore<G>
    where
        G: Virtual + Clone shared_bounds,
        <G::Interface as GrainInterface>::Key: Hash shared_bounds,
        C: Activation<Interface = StoreApi<G>>,
    {
        fn handle(
            &mut self,
            clear: Clear<G>,
            cx: &mut C,
        ) -> impl Future<Output = Result<Result<(), Conflict>, Infallible>> maybe_send {
            ready(Ok(self.clear(cx.id().key(), &clear)))
        }
    }
}

#[cfg(test)]
mod tests {
    use alloc::vec::Vec;
    use core::num::NonZeroUsize;

    use teatro::Anywhere;
    use teatro::system::Clear;
    use teatro::system::Conflict;
    use teatro::system::Load;
    use teatro::system::Save;
    use teatro::system::Scan;
    use teatro::system::ScanPage;
    use teatro_test::Local;
    use teatro_test::Shared;
    use teatro_test::Stage;

    use super::GrainId;
    use super::Infallible;
    use super::MemoryStores;
    use super::Scans as _;
    use super::Stores as _;
    use super::Virtual;

    #[teatro::interface(name = "test.memory.note", version = 1, key = u32, placement = Anywhere)]
    trait NoteApi {}

    #[derive(Debug, Default, Clone, PartialEq, Eq)]
    struct Note(u32);

    impl teatro::Grain for Note {
        type Interface = NoteApi;
        type Error = Infallible;
    }

    impl Virtual for Note {}

    #[test]
    fn clears_expecting_nothing_stored_conflict_with_a_stored_grain() {
        let mut store = Stage::with(MemoryStores.grain(), GrainId::new(7));
        let clear =
            |store: &mut Stage<_>, expected| store.on(Clear::new(expected)).run::<Local>().reply();
        assert_eq!(clear(&mut store, None), Ok(()));
        let save = Save {
            grain: Note(1),
            expected: None,
        };
        let tag = store.on(save).run::<Local>().reply().outcome.unwrap();
        assert_eq!(clear(&mut store, None), Err(Conflict));
        let kept = store.on(Load::new()).run::<Local>().reply();
        assert_eq!(kept, Some((Note(1), tag)));
        assert_eq!(clear(&mut store, Some(tag)), Ok(()));
        assert_eq!(clear(&mut store, None), Ok(()));
        assert_eq!(store.on(Load::new()).run::<Local>().reply(), None);
    }

    /// Both silos that move grains between threads and those that do not
    /// host the scanner.
    #[test]
    fn stores_ending_with_their_silo_hold_nothing_to_find() {
        let stores = &MemoryStores;
        let mut store = Stage::with(stores.grain(), GrainId::new(7));
        let save = Save {
            grain: Note(1),
            expected: None,
        };
        store.on(save).run::<Local>().reply().outcome.unwrap();
        assert!(store.on(Load::new()).run::<Local>().reply().is_some());

        let mut scanner = Stage::with(stores.scanner(), ());
        let all = || Scan::new(NonZeroUsize::MIN, |_: &Note| true);
        let nothing = ScanPage {
            ids: Vec::new(),
            next: None,
        };
        assert_eq!(scanner.on(all()).run::<Local>().reply(), nothing);
        assert_eq!(scanner.on(all()).run::<Shared>().reply(), nothing);
    }
}
