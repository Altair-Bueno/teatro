//! The global allocator the benchmark targets run with: jemalloc.

/// What the allocator of the benchmarks is called in reports.
pub const NAME: &str = "jemalloc";

/// Make jemalloc the global allocator of the target that calls this.
#[macro_export]
macro_rules! use_jemalloc {
    () => {
        #[global_allocator]
        static ALLOCATOR: $crate::allocator::Jemalloc = $crate::allocator::Jemalloc;
    };
}

pub use tikv_jemallocator::Jemalloc;
