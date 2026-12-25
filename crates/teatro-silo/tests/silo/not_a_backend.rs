//! What joins no cluster, where a backend is asked for. In a `silo!` the
//! compiler repeats this error, and how often differs between builds.
use teatro_silo::cluster::Backend;
use teatro_silo::store::MemoryStores;

const fn joins<B: Backend>() {}

fn main() {
    joins::<MemoryStores>();
}
