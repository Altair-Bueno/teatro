use alloc::boxed::Box;
use alloc::vec::Vec;
use core::fmt;
use core::num::NonZeroUsize;

use derive_where::derive_where;
use teatro_core::GrainId;
use teatro_core::GrainInterface;
use teatro_core::InterfaceId;
use teatro_core::Message;
use teatro_core::SiloOnly;
use teatro_core::Virtual;

/// Finds grains of type `G` in the store that keeps them, without activating
/// any.
///
/// See [scanning](crate::store#scanning).
#[teatro_macros::interface(
    crate = ::teatro_core,
    name = "_teatro.scan",
    version = 1,
    key = (),
    placement = SiloOnly,
    params = &[InterfaceId::of::<G::Interface>()],
)]
pub trait ScanApi<G: Virtual> {
    #[accepts]
    #[silo_only]
    fn scan(_: Scan<G>);
}

type Matches<G> = Box<dyn Fn(&G) -> bool + Send>;

/// Where a page of a [`Scan`] ended, so that the next one goes on from there:
/// see [cursors](crate::store#cursors).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScanCursor(Vec<u8>);

impl ScanCursor {
    /// The cursor a store writes as `bytes`.
    #[must_use]
    pub const fn new(bytes: Vec<u8>) -> Self {
        Self(bytes)
    }

    /// What the store that issued the cursor wrote into it.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

/// What one page of a [`Scan`] found.
#[derive_where(Debug, Clone, PartialEq, Eq)]
pub struct ScanPage<I: GrainInterface> {
    /// The grains of this page the predicate holds for, in no particular
    /// order. There may be none although later pages find some.
    pub ids: Vec<GrainId<I>>,
    /// Where the next page starts; `None` after the last one.
    pub next: Option<ScanCursor>,
}

/// Read a page of the stored grains, and find those a predicate holds for.
///
/// A scan is no snapshot: see
/// [what a scan finds](crate::store#what-a-scan-finds).
pub struct Scan<G> {
    matches: Matches<G>,
    cursor: Option<ScanCursor>,
    limit: NonZeroUsize,
}

impl<G> fmt::Debug for Scan<G> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Scan")
            .field("cursor", &self.cursor)
            .field("limit", &self.limit)
            .finish_non_exhaustive()
    }
}

impl<G> Scan<G> {
    /// The first page of a search for the stored grains `matches` is true
    /// for, reading at most `limit` of them.
    #[must_use]
    pub fn new(limit: NonZeroUsize, matches: impl Fn(&G) -> bool + Send + 'static) -> Self {
        Self {
            matches: Box::new(matches),
            cursor: None,
            limit,
        }
    }

    /// The page after the one that ended at `cursor`; the first page for
    /// `None`.
    #[must_use]
    pub fn after(mut self, cursor: Option<ScanCursor>) -> Self {
        self.cursor = cursor;
        self
    }

    /// Where the page before this one ended.
    #[must_use]
    pub const fn cursor(&self) -> Option<&ScanCursor> {
        self.cursor.as_ref()
    }

    /// How many stored grains the page reads at most.
    #[must_use]
    pub const fn limit(&self) -> NonZeroUsize {
        self.limit
    }

    /// Whether the scan looks for `grain`.
    #[must_use]
    pub fn matches(&self, grain: &G) -> bool {
        (self.matches)(grain)
    }
}

impl<G: Virtual> Message for Scan<G> {
    const NAME: &'static str = "_teatro.scan.scan";
    type Reply = ScanPage<G::Interface>;
}
