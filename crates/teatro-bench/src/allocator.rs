//! The global allocator the benchmark targets run with, chosen by a cargo
//! feature: `mimalloc`, `jemalloc`, or the system allocator when neither is
//! enabled.
//!
//! Enabling both is an error, except under clippy, whose `--all-features`
//! then checks the `mimalloc` one.

#[cfg(all(feature = "mimalloc", feature = "jemalloc", not(clippy)))]
compile_error!(
    "the `mimalloc` and `jemalloc` features are mutually exclusive: enable one of them, or none to benchmark with the system allocator"
);

/// The allocator selected by the enabled feature.
#[cfg(feature = "mimalloc")]
pub type Allocator = mimalloc::MiMalloc;
/// The selected allocator, to put in a `#[global_allocator]` static.
#[cfg(feature = "mimalloc")]
pub const ALLOCATOR: Allocator = mimalloc::MiMalloc;
/// What the selected allocator is called in reports.
#[cfg(feature = "mimalloc")]
pub const NAME: &str = "mimalloc";

/// The allocator selected by the enabled feature.
#[cfg(all(feature = "jemalloc", not(feature = "mimalloc")))]
pub type Allocator = tikv_jemallocator::Jemalloc;
/// The selected allocator, to put in a `#[global_allocator]` static.
#[cfg(all(feature = "jemalloc", not(feature = "mimalloc")))]
pub const ALLOCATOR: Allocator = tikv_jemallocator::Jemalloc;
/// What the selected allocator is called in reports.
#[cfg(all(feature = "jemalloc", not(feature = "mimalloc")))]
pub const NAME: &str = "jemalloc";

/// The allocator selected by the enabled feature.
#[cfg(not(any(feature = "mimalloc", feature = "jemalloc")))]
pub type Allocator = std::alloc::System;
/// The selected allocator, to put in a `#[global_allocator]` static.
#[cfg(not(any(feature = "mimalloc", feature = "jemalloc")))]
pub const ALLOCATOR: Allocator = std::alloc::System;
/// What the selected allocator is called in reports.
#[cfg(not(any(feature = "mimalloc", feature = "jemalloc")))]
pub const NAME: &str = "system";

/// Make the allocator chosen by the crate's features the global allocator
/// of the target that calls this.
#[macro_export]
macro_rules! select_allocator {
    () => {
        #[global_allocator]
        static ALLOCATOR: $crate::allocator::Allocator = $crate::allocator::ALLOCATOR;
    };
}

#[cfg(all(feature = "mimalloc", feature = "jemalloc"))]
use tikv_jemallocator as _;
