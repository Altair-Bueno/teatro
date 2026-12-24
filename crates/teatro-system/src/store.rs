//! The store that keeps grains, and the scan of what it keeps.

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

/// Durable state of virtual grains of type `G`, used by the runtime to load
/// and save them. One store grain is keyed by the grain it stores.
///
/// The store picks how to encode `G` and how to read values written by
/// earlier versions of `G`: a version tag, a schema registry, migrations. An
/// in-memory store may not encode at all. Entity tags give optimistic
/// concurrency between activations.
///
/// [`Load`] answers `None` only for a grain that was never stored, or was
/// cleared since. A store
/// holding a value it cannot read fails its turn instead, so the runtime
/// sees [`NoReply`](teatro_core::NoReply) and never activates the grain:
/// activating it from [`Default`] would overwrite the stored value at the
/// next save.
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

/// Version marker of a stored grain.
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

/// Save `grain` if the stored tag still equals `expected`.
///
/// The grain moves to the store and comes back in the reply, so saving never
/// clones it.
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
/// Expecting nothing stored asks the store to confirm it: the store writes
/// nothing, and answers [`Conflict`] if it holds the grain after all.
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
