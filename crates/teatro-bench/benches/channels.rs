//! Raw channel cost of each binding's [`Channels`](teatro_silo::Channels).

use criterion::Criterion;
use teatro_bench::BenchConfig;
use teatro_bench::bench_channels;
use teatro_std::StdChannels;

fn main() {
    let config = BenchConfig::default();
    let mut criterion = Criterion::default().configure_from_args();
    bench_channels::<StdChannels>(&mut criterion, "std", &config);
    criterion.final_summary();
}
