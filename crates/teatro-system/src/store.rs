use core::fmt;
use core::marker::PhantomData;

use teatro_core::Accepts;
use teatro_core::GrainId;
use teatro_core::GrainInterface;
use teatro_core::InterfaceId;
use teatro_core::Message;
use teatro_core::SiloOnly;
use teatro_core::Virtual;

/// Durable state of virtual grains of type `G`, used by the runtime to load
/// and save them. One store grain is keyed by the grain it stores.
///
/// The store picks how to encode `G` and how to read values written by
/// earlier versions of `G`: a version tag, a schema registry, migrations. An
/// in-memory store may not encode at all. Entity tags give optimistic
/// concurrency between activations.
///
/// [`Load`] answers `None` only for a grain that was never stored. A store
/// holding a value it cannot read fails its turn instead, so the runtime
/// sees [`NoReply`](teatro_core::NoReply) and never activates the grain:
/// activating it from [`Default`] would overwrite the stored value at the
/// next save.
pub struct StoreApi<G>(PhantomData<fn() -> G>);

impl<G> fmt::Debug for StoreApi<G> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("StoreApi")
    }
}

impl<G: Virtual> GrainInterface for StoreApi<G> {
    const NAME: &'static str = "teatro.store";
    const VERSION: u16 = 1;
    const PARAMS: &'static [InterfaceId] = &[InterfaceId::of::<G::Interface>()];
    type Key = GrainId<G::Interface>;
    type Request = StoreRequest<G>;
    type Placement = SiloOnly;
}

/// Version marker of a stored grain.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ETag(pub u64);

/// The stored entity tag differs from the expected one: another activation
/// wrote in between.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Conflict;

/// Mailbox of [`StoreApi`].
pub enum StoreRequest<G> {
    /// See [`Load`].
    Load(Load<G>),
    /// See [`Save`].
    Save(Save<G>),
    /// See [`Clear`].
    Clear(Clear<G>),
}

impl<G> fmt::Debug for StoreRequest<G> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Load(_) => "Load",
            Self::Save(_) => "Save",
            Self::Clear(_) => "Clear",
        })
    }
}

/// Load the grain; the reply is `None` if it was never saved.
pub struct Load<G>(PhantomData<fn() -> G>);

impl<G> Load<G> {
    /// Load the grain the store grain is keyed by.
    #[must_use]
    pub const fn new() -> Self {
        Self(PhantomData)
    }
}

impl<G> Default for Load<G> {
    fn default() -> Self {
        Self::new()
    }
}

impl<G> fmt::Debug for Load<G> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Load")
    }
}

impl<G: Virtual> Message for Load<G> {
    const NAME: &'static str = "teatro.store.load";
    type Reply = Option<(G, ETag)>;
}

impl<G> From<Load<G>> for StoreRequest<G> {
    fn from(msg: Load<G>) -> Self {
        Self::Load(msg)
    }
}

impl<G: Virtual> Accepts<Load<G>> for StoreApi<G> {}

/// Save `grain` if the stored tag still equals `expected`.
///
/// The grain moves to the store and comes back in the reply, so saving never
/// clones it.
#[derive(Debug)]
pub struct Save<G> {
    /// The grain to save.
    pub grain: G,
    /// Tag returned by the last load or save; `None` for a new grain.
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
    const NAME: &'static str = "teatro.store.save";
    type Reply = Saved<G>;
}

impl<G> From<Save<G>> for StoreRequest<G> {
    fn from(msg: Save<G>) -> Self {
        Self::Save(msg)
    }
}

impl<G: Virtual> Accepts<Save<G>> for StoreApi<G> {}

/// Delete the grain if the stored tag still equals `expected`.
pub struct Clear<G> {
    /// Tag returned by the last load or save.
    pub expected: ETag,
    grain: PhantomData<fn() -> G>,
}

impl<G> Clear<G> {
    /// Delete the grain if its tag is still `expected`.
    #[must_use]
    pub const fn new(expected: ETag) -> Self {
        Self {
            expected,
            grain: PhantomData,
        }
    }
}

impl<G> fmt::Debug for Clear<G> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Clear")
            .field("expected", &self.expected)
            .finish()
    }
}

impl<G: Virtual> Message for Clear<G> {
    const NAME: &'static str = "teatro.store.clear";
    type Reply = Result<(), Conflict>;
}

impl<G> From<Clear<G>> for StoreRequest<G> {
    fn from(msg: Clear<G>) -> Self {
        Self::Clear(msg)
    }
}

impl<G: Virtual> Accepts<Clear<G>> for StoreApi<G> {}
