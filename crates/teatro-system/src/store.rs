//! The store that keeps virtual grains, and the scan of what it keeps.
//!
//! Read this to write a store: your own database, flash or file. Grains never
//! call it. The runtime does, through [`StoreApi`], to load a virtual grain
//! and to save it.
//!
//! # Writing a store
//!
//! A store is a pinned grain that serves [`StoreApi<G>`] by handling
//! [`Load`], [`Save`] and [`Clear`]. The key of each request is the id of the
//! grain stored. With `teatro-silo`, hand the grain out through its `Stores`
//! trait, which also says what more it asks of a store.
//!
//! ```
//! use std::collections::HashMap;
//! use std::convert::Infallible;
//! use std::hash::Hash;
//!
//! use teatro::LocalDispatch;
//! use teatro::grain::{Activation, Grain, GrainId, GrainInterface};
//! use teatro::grain::{LocalHandle, Pinned, Virtual};
//! use teatro::system::store::{Clear, Conflict, ETag, Load, Save, Saved, StoreApi};
//!
//! type Key<G> = GrainId<<G as Grain>::Interface>;
//!
//! #[derive(LocalDispatch)]
//! pub struct Memory<G: Virtual> {
//!     grains: HashMap<Key<G>, (G, ETag)>,
//!     issued: u64,
//! }
//!
//! impl<G: Virtual> Grain for Memory<G> {
//!     type Interface = StoreApi<G>;
//!     type Error = Infallible;
//! }
//!
//! impl<G: Virtual> Pinned for Memory<G> {}
//!
//! impl<G, C> LocalHandle<Load<G>, C> for Memory<G>
//! where
//!     G: Virtual + Clone,
//!     <G::Interface as GrainInterface>::Key: Hash,
//!     C: Activation<Interface = StoreApi<G>>,
//! {
//!     async fn handle(&mut self, _: Load<G>, cx: &mut C) -> Result<Option<(G, ETag)>, Infallible> {
//!         Ok(self.grains.get(cx.id().key()).cloned())
//!     }
//! }
//!
//! impl<G, C> LocalHandle<Save<G>, C> for Memory<G>
//! where
//!     G: Virtual + Clone,
//!     <G::Interface as GrainInterface>::Key: Hash,
//!     C: Activation<Interface = StoreApi<G>>,
//! {
//!     async fn handle(&mut self, save: Save<G>, cx: &mut C) -> Result<Saved<G>, Infallible> {
//!         let Save { grain, expected } = save;
//!         let key = cx.id().key();
//!         let outcome = if self.grains.get(key).map(|(_, tag)| *tag) == expected {
//!             self.issued += 1;
//!             let tag = ETag(self.issued);
//!             self.grains.insert(key.clone(), (grain.clone(), tag));
//!             Ok(tag)
//!         } else {
//!             Err(Conflict)
//!         };
//!         Ok(Saved { grain, outcome })
//!     }
//! }
//!
//! impl<G, C> LocalHandle<Clear<G>, C> for Memory<G>
//! where
//!     G: Virtual + Clone,
//!     <G::Interface as GrainInterface>::Key: Hash,
//!     C: Activation<Interface = StoreApi<G>>,
//! {
//!     async fn handle(&mut self, clear: Clear<G>, cx: &mut C) -> Result<Result<(), Conflict>, Infallible> {
//!         let key = cx.id().key();
//!         if self.grains.get(key).map(|(_, tag)| *tag) != clear.expected {
//!             return Ok(Err(Conflict));
//!         }
//!         self.grains.remove(key);
//!         Ok(Ok(()))
//!     }
//! }
//! ```
//!
//! # Encoding and versions
//!
//! The store picks how to encode `G`, and how to read values that earlier
//! versions of `G` wrote: a version tag, a schema registry, migrations. A
//! store in memory may not encode at all.
//!
//! # Entity tags
//!
//! Each stored grain has an [`ETag`]. A [`Save`] or [`Clear`] carries the tag
//! the activation expects, or `None` for a grain never stored or cleared
//! since. If the stored tag differs, the store changes nothing and answers
//! [`Conflict`]: another activation wrote in between.
//!
//! A [`Clear`] that expects nothing asks the store to confirm it: the store
//! writes nothing, and answers [`Conflict`] if it holds the grain after all.
//!
//! # Loading
//!
//! [`Load`] answers `None` only for a grain that was never stored, or was
//! cleared since.
//!
//! A store that holds a value it cannot read must fail its turn instead. The
//! runtime then sees [`NoReply`](teatro_core::messaging::NoReply) and never
//! activates the grain: activating it from [`Default`] would overwrite the
//! stored value at the next save.
//!
//! # Saving
//!
//! The grain moves to the store in [`Save`] and comes back in [`Saved`],
//! whatever the outcome, so that the runtime never clones it to save it.
//!
//! # Scanning
//!
//! A store whose grains must be found without knowing their keys also serves
//! [`ScanApi<G>`]; most stores need not. One grain on a silo serves all of
//! `G`, so its key is `()`.
//!
//! A scan is a [`Scan`] without a cursor, then one [after](Scan::after) the
//! cursor of each [`ScanPage`], until a page has none. Every page is a turn
//! and a reply of its own, and reads no more grains than its
//! [limit](Scan::limit). The predicate sees each grain as it was last saved:
//! what an activation has not saved yet is not in the store.
//!
//! ## What a scan finds
//!
//! A scan is no snapshot. It must find every grain that was stored before its
//! first page, whose last saved value matches, and that nobody saves or clears
//! until its last one. It may find more: a grain more than once, also within
//! one page, and by an older value or one cleared since. A grain that is saved
//! or cleared while the scan runs may be missing from all its pages. So a
//! caller may ask a grain too often, never too seldom.
//!
//! ## Cursors
//!
//! A [`ScanCursor`] means something only to the store that issued it, and is
//! handed back to that store for the same grain type. A store that cannot read
//! a cursor fails the turn.
//!
//! ## What cannot be read
//!
//! A store leaves a stored grain it cannot read out of the page, and traces it
//! as an error. If it cannot tell whether a page holds everything it should,
//! the turn fails, and the caller sees
//! [`NoReply`](teatro_core::messaging::NoReply) rather than part of the page.
//! The cursor that was asked with still holds.

use core::fmt;
use core::marker::PhantomData;

use derive_where::derive_where;
use teatro_core::GrainId;
use teatro_core::InterfaceId;
use teatro_core::Message;
use teatro_core::SiloOnly;
use teatro_core::Virtual;

pub use crate::scan::Scan;
pub use crate::scan::ScanApi;
pub use crate::scan::ScanCursor;
pub use crate::scan::ScanPage;
pub use crate::scan::ScanRef;

/// The store of virtual grains of type `G`, which the runtime uses to load and
/// save them, keyed by the grain stored.
///
/// See [writing a store](crate::store#writing-a-store).
#[teatro_macros::interface(
    crate = ::teatro_core,
    name = "_teatro.store",
    version = 1,
    key = GrainId<G::Interface>,
    placement = SiloOnly,
    params = &[InterfaceId::of::<G::Interface>()],
)]
pub trait StoreApi<G: Virtual> {
    #[accepts]
    #[silo_only]
    fn load(_: Load<G>);
    #[accepts]
    #[silo_only]
    fn save(_: Save<G>);
    #[accepts]
    #[silo_only]
    fn clear(_: Clear<G>);
}

/// The version of a stored grain: see [entity tags](crate::store#entity-tags).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ETag(pub u64);

/// The stored entity tag differs from the expected one: another activation
/// wrote in between.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Conflict;

/// Load the grain; the reply is `None` if it was never saved, or was cleared
/// since.
#[derive_where(Default, Debug)]
#[derive_where(skip_inner(Debug))]
pub struct Load<G>(PhantomData<fn() -> G>);

impl<G> Load<G> {
    /// Load the grain the store grain is keyed by.
    #[must_use]
    pub const fn new() -> Self {
        Self(PhantomData)
    }
}

impl<G: Virtual> Message for Load<G> {
    const NAME: &'static str = "_teatro.store.load";
    type Reply = Option<(G, ETag)>;
}

/// Save `grain` if the stored tag still equals `expected`; the grain comes
/// back in the reply.
#[derive(Debug)]
pub struct Save<G> {
    /// The grain to save.
    pub grain: G,
    /// Tag returned by the last load or save; `None` for a grain never
    /// stored, or cleared since.
    pub expected: Option<ETag>,
}

/// Reply to [`Save`]: the grain handed back, and the new tag or a conflict.
#[derive(Debug)]
pub struct Saved<G> {
    /// The grain that was sent.
    pub grain: G,
    /// The new tag, or why the save was refused.
    pub outcome: Result<ETag, Conflict>,
}

impl<G: Virtual> Message for Save<G> {
    const NAME: &'static str = "_teatro.store.save";
    type Reply = Saved<G>;
}

/// Delete the grain if the stored tag still equals `expected`.
///
/// With `None`, it only confirms that nothing is stored: see
/// [entity tags](crate::store#entity-tags).
pub struct Clear<G> {
    /// Tag returned by the last load or save; `None` for a grain never
    /// stored, or cleared since.
    pub expected: Option<ETag>,
    grain: PhantomData<fn() -> G>,
}

impl<G> fmt::Debug for Clear<G> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Clear")
            .field("expected", &self.expected)
            .finish()
    }
}

impl<G> Clear<G> {
    /// Delete the grain if its tag is still `expected`.
    #[must_use]
    pub const fn new(expected: Option<ETag>) -> Self {
        Self {
            expected,
            grain: PhantomData,
        }
    }
}

impl<G: Virtual> Message for Clear<G> {
    const NAME: &'static str = "_teatro.store.clear";
    type Reply = Result<(), Conflict>;
}
