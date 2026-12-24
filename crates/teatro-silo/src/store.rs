//! Choose where a silo keeps the state of its grains.
//!
//! A virtual grain is loaded from a store and saved to it. You choose the store
//! when you host the grain: the last argument of
//! [`host_stored`](crate::shared::host_stored) is a source of stores, a type
//! that implements [`Stores`].
//!
//! | Source                       | State lasts                       | Moves with the grain   |
//! | ---------------------------- | --------------------------------- | ---------------------- |
//! | [`MemoryStores`]             | until the silo ends               | no                     |
//! | `TursoStore` of teatro-turso | as long as its database           | to silos that read the same rows |
//! | `NatsStore` of teatro-nats   | as long as the key-value bucket   | to silos that share it |
//!
//! To write a store of your own, for flash or another database, see
//! [`teatro::system::store`].
//!
//! # What moves with a grain
//!
//! In a cluster a grain may be activated on another silo each time. Whether its
//! state is there too depends on the store you pick; teatro does not work
//! around it:
//!
//! - Silos that share the store, such as those opening one NATS key-value
//!   bucket, hand state over: a grain activated on another silo loads what it
//!   saved.
//! - A store of each silo's own does not. The grain starts from `Default` on
//!   the other silo, and its stored value waits on the old one.
//!
//! This holds after a drain, a fence, a crash and an ordinary idle retirement:
//! a retired activation releases its claim, and the next message may activate
//! the grain on another silo. Grains that cannot leave their silo, placed
//! [`NextTo`](teatro::placement::NextTo) a capability or hosted on one silo
//! only, are not affected.
//!
//! # Giving one type a store of its own
//!
//! `MemoryStores` serves every type of grain. A source that implements
//! [`Stores`] for one type gives that type a store of its own:
//!
//! ```
//! # use teatro::LocalDispatch;
//! # use teatro::grain::{Grain, Virtual};
//! # use teatro::messaging::NoReply;
//! # use teatro::placement::Anywhere;
//! use teatro_silo::store::{MemoryStore, Stores};
//! #
//! # #[teatro::interface(name = "doc.lamp", version = 1, key = u8, placement = Anywhere)]
//! # pub trait LampApi {}
//! # #[derive(Clone, Default, LocalDispatch)]
//! # pub struct Lamp;
//! # impl Grain for Lamp { type Interface = LampApi; type Error = NoReply; }
//! # impl Virtual for Lamp {}
//!
//! struct NodeStores;
//!
//! impl Stores<Lamp> for NodeStores {
//!     type Grain = MemoryStore<Lamp>;
//!
//!     fn grain(&self) -> MemoryStore<Lamp> {
//!         MemoryStore::default()
//!     }
//!
//!     fn outlives_silo(&self) -> bool {
//!         false
//!     }
//! }
//! ```
//!
//! # Stores that end with their silo
//!
//! A source says with [`Stores::outlives_silo`] whether what it saved is still
//! there once the silo ended. `true` is the default. With `false`, as
//! [`MemoryStores`] answers, a reminder grain
//! [defers the save of a start](crate::reminder#when-the-table-is-saved). It
//! changes nothing about when other grains are saved.
//!
//! Answer `false` only if both hold:
//!
//! - The store handles requests in the order they arrive, as [`MemoryStore`]
//!   does by taking each in a write turn.
//! - No other silo shares it, not even through
//!   [`Host::share`](crate::host::Host::share).
//!
//! Otherwise old state can come back. An activation gives a save up after the
//! response timeout, but the save may still be under way. It could then land
//! after the grain's next activation loaded what was stored before it. A
//! reminder whose stop was answered `Ok` would fire, for example.
//!
//! # Finding stored grains
//!
//! Reminders need to find the grains that an earlier silo left in a store. A
//! source for them implements [`Scans`] too. One that only keeps grains whose
//! keys are known implements [`Stores`] alone.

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
/// It ends with its silo, and other silos do not see it: see [what moves with a
/// grain](crate::store#what-moves-with-a-grain).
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
/// The stores end with their silo, and other silos do not see them: see [what
/// moves with a grain](crate::store#what-moves-with-a-grain).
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
